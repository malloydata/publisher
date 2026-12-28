// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The materialization summary and its `/status` digest on a real package
 * load: the serve verdicts joined with the plan, and a build's failures
 * recorded on the facade.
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
import type { Version } from "../../storage/DatabaseInterface";
import {
   loadTempPackage,
   usePackageLoadPool,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import path from "path";
import { OUTSIDE_PACKAGE } from "../../package_relative_text";
import {
   boundOverPlan,
   versionBoundAs,
} from "../../test_helpers/bound_over_plan";
import { makePlanOutcome } from "../../test_helpers/materialization_test_fixtures";
import { boundTo } from "../../test_helpers/spec_environment";
import {
   PackageMaterialization,
   type PackageMaterializationOwner,
} from "../materialization/package_materialization";
import { contractFor } from "../../test_helpers/contract_fixture";
import { recordConnectionsAsForTests } from "./connection_type";
import { installSettings } from "../../test_helpers/settings_env";

let restoreConnectionTypes: () => void;
beforeAll(() => {
   restoreConnectionTypes = recordConnectionsAsForTests({ duckdb: "postgres" });
});
afterAll(() => restoreConnectionTypes());

const ROWS = `duckdb.sql("select * from (values (1, 'east', 10), (2, 'west', 20)) as t(id, region, amount)")`;

const ORDERS = `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }

#(materialize) name="staging_t"
source: staging is ${ROWS} -> { group_by: region; aggregate: total is amount.sum() }

// Its own #(materialize): an extension that declared none would have no
// table of its own, and no item.
#(materialize) name="orders_public_t"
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
         kind: "materialize",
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

      // The serving state's summary names what the digest names, with the
      // rest counted, never named, and each planned item's content address.
      const serving = mz.servingSummary(mz.serveVerdicts());
      expect(serving?.items.map((item) => item.name)).toEqual([
         "orders_public",
      ]);
      expect(serving?.hiddenItems).toBe(2);
      expect(serving?.counts).toEqual(summary?.counts);
      expect(serving?.items[0].sourceEntityId).toBe(
         loaded.pkg.getBuildPlan()?.sources?.[
            Object.keys(loaded.pkg.getBuildPlan()?.sources ?? {}).find((id) =>
               id.startsWith("orders_public@"),
            )!
         ]?.sourceEntityId,
      );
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

   it("names the table as the origin of its own window, and of a rollup that follows that base", async () => {
      loaded = await loadTempPackage(
         {
            "orders.malloy": `##! experimental.persistence
#(materialize) name="base_t" freshness.window="1h"
source: base is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
         },
         {
            manifest: {
               name: "pkg",
               materialization: { freshness: { window: "24h" } },
            },
         },
      );
      const mz = loaded.pkg.materialization();
      const items = mz.materializationSummary()?.items ?? [];
      const base = items.find((i) => i.name === "base");
      expect(base).toMatchObject({
         freshnessWindow: "1h",
         freshnessOrigin: "table",
      });
      const rollups = items.filter(
         (i) => i.name !== "base" && i.freshnessWindow !== undefined,
      );
      expect(rollups.length).toBeGreaterThan(0);
      for (const rollup of rollups) {
         expect(rollup).toMatchObject({
            freshnessWindow: "1h",
            freshnessOrigin: "table",
         });
      }
   });

   it("reports each table's freshness window, origin and last skip reason", async () => {
      loaded = await loadTempPackage(
         {
            "orders.malloy": `##! experimental.persistence
#(materialize) name="orders_t" freshness.window="1h"
source: orders is ${ROWS} -> { select: * }

#(materialize) name="staging_t"
source: staging is ${ROWS} -> { group_by: region; aggregate: total is amount.sum() }

#(materialize) name="daily_t" freshness.window="1d"
source: daily is ${ROWS} -> { group_by: id; aggregate: total is amount.sum() }
`,
         },
         {
            manifest: {
               name: "pkg",
               materialization: { freshness: { window: "24h" } },
            },
         },
      );
      const mz = loaded.pkg.materialization();
      const item = (name: string) =>
         mz.materializationSummary()?.items.find((i) => i.name === name);
      expect(item("orders")).toMatchObject({
         freshnessWindow: "1h",
         freshnessOrigin: "table",
      });
      expect(item("staging")).toMatchObject({
         freshnessWindow: "24h",
         freshnessOrigin: "package",
      });
      // Its own declaration, though it equals the package default: the
      // origin is where the window was declared, not a match of values.
      expect(item("daily")).toMatchObject({
         freshnessWindow: "1d",
         freshnessOrigin: "table",
      });
      // Nothing bound: no state, and nothing to age a due time by.
      expect(item("orders")?.freshnessState).toBeUndefined();
      expect(item("orders")?.nextDueAt).toBeUndefined();

      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "staging")?.sourceEntityId;
      loaded.pkg.noteRunOutcome([], {}, { [address!]: "inputs_unchanged" });
      expect(item("staging")?.lastSkipReason).toBe("inputs_unchanged");
      expect(
         mz.serveVerdicts().find((v) => v.sourceName === "staging")
            ?.lastSkipReason,
      ).toBe("inputs_unchanged");
      // A run that builds it clears the reason.
      loaded.pkg.noteRunOutcome([address!], {});
      expect(item("staging")?.lastSkipReason).toBeUndefined();
   });

   it("judges a bound table's state by its declared window, not by fields its entry does not carry", async () => {
      loaded = await loadTempPackage({
         "orders.malloy": `##! experimental.persistence
#(materialize) name="orders_t" freshness.window="1h"
source: orders is ${ROWS} -> { select: * }
`,
      });
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "orders")?.sourceEntityId;
      // A manifest entry carries its dataAsOf only: 90 minutes old.
      const bound = await boundTo(loaded.pkg, {
         [address!]: {
            tableName: "orders_t",
            connectionName: "duckdb",
            contract: contractFor(),
            dataAsOf: new Date(Date.now() - 90 * 60_000).toISOString(),
         },
      });
      const orders = bound
         .materialization()
         .materializationSummary()
         ?.items.find((i) => i.name === "orders");
      expect(orders?.freshnessState).toBe("stale");
   });

   it("clears a recorded skip when a later run fails to build the table", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const mz = loaded.pkg.materialization();
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "staging")?.sourceEntityId;
      const skipOf = () =>
         mz.materializationSummary()?.items.find((i) => i.name === "staging")
            ?.lastSkipReason;
      loaded.pkg.noteRunOutcome([], {}, { [address!]: "inputs_unchanged" });
      expect(skipOf()).toBe("inputs_unchanged");
      loaded.pkg.noteRunOutcome([], { [address!]: { reason: "boom" } });
      expect(skipOf()).toBeUndefined();
      // A skip and a failure for one table in one run: it was built, and failed.
      loaded.pkg.noteRunOutcome(
         [],
         { [address!]: { reason: "boom" } },
         { [address!]: "inputs_unchanged" },
      );
      expect(skipOf()).toBeUndefined();
   });

   it("reports a schedule's next due time only when this server's scheduler arms it", async () => {
      const MODEL = `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }
`;
      const nextDue = async (
         manifest: Record<string, unknown>,
         schedulerOn: boolean,
         hostOwned = false,
      ) => {
         const { restore } = installSettings({
            env: schedulerOn
               ? { PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true" }
               : {},
         });
         try {
            loaded = await loadTempPackage(
               { "orders.malloy": MODEL },
               { manifest: { name: "pkg", ...manifest } },
            );
            const mz = loaded.pkg.materialization();
            if (hostOwned) mz.markHostOwned();
            return mz.materializationSummary()?.items[0]?.nextDueAt;
         } finally {
            await loaded?.cleanup();
            loaded = undefined;
            restore();
         }
      };
      const schedule = { materialization: { schedule: "0 6 * * *" } };
      expect(await nextDue(schedule, true)).toBeDefined();
      expect(await nextDue(schedule, false)).toBeUndefined();
      expect(await nextDue(schedule, true, true)).toBeUndefined();
      // A schedule beside a window fails the load.
      await expect(
         nextDue(
            {
               materialization: {
                  schedule: "0 6 * * *",
                  freshness: { window: "1h" },
               },
            },
            true,
         ),
      ).rejects.toThrow("[freshness-schedule-with-window]");
   });

   it("reports a package-scoped schedule's next due time only on its package's latest (else newest active) version, as the scheduler arms it", async () => {
      const MODEL = `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }
`;
      const row = (versionId: string, archived = false) =>
         ({
            packageName: "pkg",
            versionId,
            archived,
            createdAt: new Date("2026-12-01T00:00:00Z"),
         }) as unknown as Version;
      const nextDue = async (
         scope: "package" | "version",
         versionId: string,
         versions: Version[] | undefined,
         latest: string | null = null,
      ) => {
         const { restore } = installSettings({
            env: { PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true" },
         });
         try {
            loaded = await loadTempPackage(
               { "orders.malloy": MODEL },
               {
                  manifest: {
                     name: "pkg",
                     materialization: { schedule: "0 6 * * *", scope },
                  },
               },
            );
            spyOn(loaded.pkg, "getVersionId").mockReturnValue(versionId);
            const mz = loaded.pkg.materialization();
            mz.setDeploymentFacts({
               connectionCanHoldTable: () => undefined,
               versionsOf: () => versions,
               latestOf: () => latest,
            });
            return mz.materializationSummary()?.items[0]?.nextDueAt;
         } finally {
            await loaded?.cleanup();
            loaded = undefined;
            restore();
         }
      };
      const two = [row("1.0.0"), row("2.0.0")];
      expect(await nextDue("package", "2.0.0", two)).toBeDefined();
      // An older active version: the scheduler never fires its schedule.
      expect(await nextDue("package", "1.0.0", two)).toBeUndefined();
      // Newest once the newer one is archived.
      expect(
         await nextDue("package", "1.0.0", [row("1.0.0"), row("2.0.0", true)]),
      ).toBeDefined();
      // Latest moved back to 1.0.0: its schedule is the one armed.
      expect(await nextDue("package", "1.0.0", two, "1.0.0")).toBeDefined();
      expect(await nextDue("package", "2.0.0", two, "1.0.0")).toBeUndefined();
      // A version-scoped schedule fires for each version.
      expect(await nextDue("version", "1.0.0", two)).toBeDefined();
      // Before the version rows are read, which version is newest is not
      // known: no package-scoped due time is claimed, on any version.
      expect(await nextDue("package", "1.0.0", undefined)).toBeUndefined();
      expect(await nextDue("package", "2.0.0", undefined)).toBeUndefined();
      expect(await nextDue("version", "1.0.0", undefined)).toBeDefined();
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

   it("does not name a hidden source that shares an exported source's name in another file", async () => {
      loaded = await loadTempPackage({
         "a.malloy": `##! experimental.persistence
#(materialize) name="dup_a"
source: dup is ${ROWS} -> { select: * }
`,
         "b.malloy": `##! experimental.persistence
#(materialize) name="dup_b"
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

   it("names a renamed export by the source it declares, not by its local name", async () => {
      loaded = await loadTempPackage({
         "m.malloy": `##! experimental.persistence
#(materialize) name="orders_t"
source: orders is ${ROWS} -> { select: * }

#(materialize) name="internal_orders_t"
source: internal_orders is ${ROWS} -> { select: id }
`,
         "index.malloy": `import { orders is internal_orders } from "m.malloy"\nexport { orders }\n`,
      });
      const digest = loaded.pkg.materialization().materializationDigest();
      expect(digest?.counts.awaiting_build).toBe(2);
      expect(digest?.notServed.map((i) => [i.name, i.modelPath])).toEqual([
         ["internal_orders", "m.malloy"],
      ]);
      expect(digest?.hiddenNotServed).toBe(1);
   });

   it("keeps a recorded failure when this server's own tables are bound again, since the table is older", async () => {
      loaded = await loadTempPackage({ "orders.malloy": ORDERS });
      const address = Object.values(
         loaded.pkg.getBuildPlan()?.sources ?? {},
      ).find((source) => source.name === "staging")?.sourceEntityId;
      const table = (dataAsOf: string) => ({
         [address!]: {
            tableName: "staging_t",
            connectionName: "duckdb",
            contract: contractFor(),
            dataAsOf,
         },
      });
      const first = await boundTo(
         loaded.pkg,
         table("2026-11-01T00:00:00.000Z"),
      );
      first.noteRunOutcome([], { [address!]: { reason: "boom" } });
      const stateOf = (pkg: typeof first) =>
         pkg
            .materialization()
            .materializationSummary()
            ?.items.find((i) => i.name === "staging")?.state;
      expect(stateOf(first)).toBe("failed");
      const again = await boundTo(first, table("2026-11-02T00:00:00.000Z"));
      expect(stateOf(again)).toBe("failed");
   });

   it("forgets a recorded failure once a host's manifest binds a table at its address", () => {
      const plan = makePlanOutcome({
         databaseSourceEligibility: {
            eligibleEntityIds: new Set(["build-orders"]),
            refused: {},
         },
      });
      const materialization = new PackageMaterialization({
         models: () => new Map(),
         packageName: () => "pkg",
         packagePath: () => "/nowhere",
      } as unknown as PackageMaterializationOwner);
      materialization.noteRunOutcome([], {
         "build-orders": { reason: "boom" },
      });
      const failures = () => Object.keys(materialization["buildFailures"]);
      expect(failures()).toEqual(["build-orders"]);
      materialization.adopt(
         versionBoundAs(
            boundOverPlan(plan, {
               tables: {
                  "build-orders": {
                     tableName: "orders_t",
                     connectionName: "duckdb",
                     contract: contractFor(),
                  },
               } as never,
            }),
         ),
      );
      expect(failures()).toEqual([]);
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

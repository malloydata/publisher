// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The path report (materialization v2, D1) for a v1 `#@ persist` table, over
// the R4 harness: real builds into the source's own database, real served
// copy. A table is named by its content address, never its physical path
// (query_path.component.spec.ts takes the same report through a package).
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { buildScenario, disposeScenarios, type R4Fixture } from "./harness";
import { startMetricsHarness } from "../../../src/test_helpers/metrics_harness";
import { resetMaterializationTelemetryForTesting } from "../../../src/materialization_metrics";

let restoreSettings: () => void;
beforeAll(() => {
   restoreSettings = installSettings({
      env: {},
   }).restore;
});
afterAll(async () => {
   restoreSettings();
   await disposeScenarios();
});

describe("the path report over a v1 #@ persist table", () => {
   let fixture: R4Fixture;
   let daily: string;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: {
            "m.malloy": `##! experimental.persistence
source: orders is duckdb.table('orders') extend { primary_key: id }

#@ persist
source: daily is orders -> {
  group_by: order_date, region
  aggregate: total is amount.sum()
}
`,
         },
         seedSql: [
            `CREATE TABLE orders AS SELECT * FROM (VALUES
               (1, DATE '2026-01-01', 'east', 100.5),
               (2, DATE '2026-01-02', 'west', 3.5)
             ) AS t(id, order_date, region, amount)`,
         ],
      });
      // Its content address, never the physical table path.
      daily = fixture.tableIds.daily;
   });

   it("names the stored table that answered, by its content address", async () => {
      fixture.setBindings(fixture.bindings);
      const { path, servedFrom } = await fixture.runAsIs(
         "run: daily -> { group_by: region; aggregate: t is total.sum() }",
      );
      expect(servedFrom).toBe("database");
      // The served copy answers a v1 `#@ persist` table (the v1 cutover).
      expect(path?.servedBy).toEqual({
         kind: "materialized",
         origin: "persist",
         tier: "database",
         tableId: daily,
         via: "served_copy",
         measuredOn: "table",
         tableSql: expect.stringContaining("r4_daily_0"),
      });
      expect(path?.considered).toEqual([
         {
            tableId: daily,
            kind: "materialized",
            origin: "persist",
            sourceName: "daily",
            outcome: "used",
         },
      ]);
      expect(JSON.stringify(path)).not.toContain(fixture.bindings[0].tablePath);
   });

   it("names the stored table for a query that joins it to a warehouse source on its own connection", async () => {
      fixture.setBindings(fixture.bindings);
      const { path, servedFrom } = await fixture.runAsIs(
         "run: daily extend { join_one: o is orders on o.id = 1 } -> { group_by: o.region; aggregate: t is total.sum() }",
      );
      expect(servedFrom).toBe("database");
      expect(path?.considered).toEqual([
         {
            tableId: daily,
            kind: "materialized",
            origin: "persist",
            sourceName: "daily",
            outcome: "used",
         },
      ]);
   });

   it("reports a stored table past its freshness window as STALE", async () => {
      const restore = fixture.setFreshness("daily", {
         dataAsOf: "2020-01-01T00:00:00.000Z",
         freshnessWindowSeconds: 60,
         freshnessFallback: "live",
      });
      const { path } = await fixture.runAsIs(
         "run: daily -> { group_by: region; aggregate: t is total.sum() }",
      );
      restore();
      expect(path?.servedBy).toEqual({ kind: "live" });
      expect(path?.considered).toEqual([
         {
            tableId: daily,
            kind: "materialized",
            origin: "persist",
            sourceName: "daily",
            outcome: "skipped",
            reason: "STALE",
         },
      ]);
   });

   it("counts the served copy's decline of a stale table as STALE, as the path report says", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         fixture.setBindings(
            fixture.bindings.map((b) => ({
               ...b,
               freshAsOf: "2020-01-01T00:00:00.000Z",
               freshnessWindowSeconds: 60,
               freshnessFallback: "live" as const,
            })),
         );
         await fixture.runAsIs(
            "run: daily -> { group_by: region; aggregate: t is total.sum() }",
         );
         expect(
            await harness.collectCounter("publisher_query_route_total", {
               leg: "served",
               outcome: "skipped",
               reason: "STALE",
            }),
         ).toBe(1);
         expect(
            await harness.collectCounter("publisher_query_route_total", {
               leg: "served",
               outcome: "skipped",
               reason: "NOT_SERVED",
            }),
         ).toBe(0);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("reports a chosen table whose read failed as READ_FAILED, answered live", async () => {
      const missing = "lake.no_such_table";
      fixture.setBindings(
         fixture.bindings.map((b) => ({
            ...b,
            tablePath: missing,
            freshnessFallback: "live" as const,
         })),
      );
      const { path, servedFrom } = await fixture.runAsIs(
         "run: daily -> { group_by: region; aggregate: t is total.sum() }",
      );
      expect(servedFrom).toBe("live_fallback");
      expect(path?.servedBy).toEqual({ kind: "live" });
      expect(path?.considered).toEqual([
         {
            tableId: daily,
            kind: "materialized",
            origin: "persist",
            sourceName: "daily",
            outcome: "skipped",
            reason: "READ_FAILED",
         },
      ]);
      // The store's error (here a table path) is never on the wire.
      expect(JSON.stringify(path)).not.toContain("no_such_table");
   });

   // A binder error naming a catalog the destination does not hold is a
   // misbinding, not a worker that lost its catalog (connection.ts confirms
   // that against the instance, and only then answers live whatever the
   // fallback): it keeps the binding's fallback.
   it("keeps the fallback for a binder error naming a catalog the destination does not hold", async () => {
      for (const freshnessFallback of [undefined, "stale_ok" as const]) {
         fixture.setBindings(
            fixture.bindings.map((b) => {
               const { freshnessFallback: _, ...rest } = b;
               return {
                  ...rest,
                  tablePath: "lost_catalog.main.daily",
                  ...(freshnessFallback ? { freshnessFallback } : {}),
               };
            }),
         );
         await expect(
            fixture.runAsIs(
               "run: daily -> { group_by: region; aggregate: t is total.sum() }",
            ),
         ).rejects.toThrow(/Catalog "lost_catalog" does not exist/);
      }
   });

   // A table gone since the bind is the drift handler's failed-read
   // trigger: answered live in that same query, unless its fallback refuses
   // live (`refuse`, or the retired `stale_ok`), whose table is the only
   // answer: then the failure is the answer, never the warehouse.
   it("answers a missing table, not catalog, live, unless its fallback refuses live", async () => {
      for (const freshnessFallback of ["refuse", "stale_ok"] as const) {
         fixture.setBindings(
            fixture.bindings.map((b) => ({
               ...b,
               tablePath: "lake.no_such_table",
               freshnessFallback,
            })),
         );
         await expect(
            fixture.runAsIs(
               "run: daily -> { group_by: region; aggregate: t is total.sum() }",
            ),
         ).rejects.toThrow(/no_such_table/);
      }
      for (const freshnessFallback of [undefined]) {
         fixture.setBindings(
            fixture.bindings.map((b) => {
               const { freshnessFallback: _, ...rest } = b;
               return {
                  ...rest,
                  tablePath: "lake.no_such_table",
                  ...(freshnessFallback ? { freshnessFallback } : {}),
               };
            }),
         );
         const { servedFrom } = await fixture.runAsIs(
            "run: daily -> { group_by: region; aggregate: t is total.sum() }",
         );
         expect(servedFrom).toBe("live_fallback");
      }
   });

   it("reports nothing considered for a source with no table", async () => {
      fixture.setBindings(fixture.bindings);
      const { path } = await fixture.runAsIs(
         "run: orders -> { group_by: region; aggregate: n is count() }",
      );
      expect(path?.servedBy).toEqual({ kind: "live" });
      expect(path?.considered).toEqual([]);
      expect(path?.query).toEqual({
         sourceName: "orders",
         groupedBy: ["region"],
         filteredBy: [],
         measures: [],
      });
   });
});

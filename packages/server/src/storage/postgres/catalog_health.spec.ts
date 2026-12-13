// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import {
   CatalogReachability,
   isConnectionFailure,
   recordStoreBackend,
} from "./catalog_health";

describe("isConnectionFailure", () => {
   it("is a failure to reach the server, never a query the server refused", () => {
      for (const reached of [
         Object.assign(new Error("connect ECONNREFUSED"), {
            code: "ECONNREFUSED",
         }),
         Object.assign(new Error("getaddrinfo ENOTFOUND db"), {
            code: "ENOTFOUND",
         }),
         Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" }),
         Object.assign(new Error("terminating connection"), { code: "57P01" }),
         Object.assign(new Error("connection failure"), { code: "08006" }),
         new Error("timeout exceeded when trying to connect"),
         new Error("Connection terminated unexpectedly"),
      ]) {
         expect([String(reached), isConnectionFailure(reached)]).toEqual([
            String(reached),
            true,
         ]);
      }
      for (const refused of [
         Object.assign(new Error("password authentication failed"), {
            code: "28P01",
         }),
         Object.assign(new Error("duplicate key"), { code: "23505" }),
         new Error('relation "x" does not exist'),
         undefined,
      ]) {
         expect([String(refused), isConnectionFailure(refused)]).toEqual([
            String(refused),
            false,
         ]);
      }
   });
});

describe("CatalogReachability", () => {
   const spies: Array<{ mockRestore(): void }> = [];
   afterEach(() => {
      for (const spy of spies.splice(0)) spy.mockRestore();
   });

   it("logs one warning per outage and one line when it is back, not one per failed query", () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      spies.push(warn, info);
      const state = new CatalogReachability();
      expect(state.reachable).toBe(true);
      const down = Object.assign(new Error("connect ECONNREFUSED"), {
         code: "ECONNREFUSED",
      });
      state.failed(down);
      state.failed(down);
      expect(state.reachable).toBe(false);
      const warned = (warn.mock.calls as unknown[][]).filter(
         (c) => (c[1] as { code?: string })?.code === "store_unreachable",
      );
      expect(warned).toHaveLength(1);
      state.succeeded();
      state.succeeded();
      expect(state.reachable).toBe(true);
      const back = (info.mock.calls as unknown[][]).filter(
         (c) => (c[1] as { code?: string })?.code === "store_reachable",
      );
      expect(back).toHaveLength(1);
   });

   it("ignores a failure that is not about reaching the server", () => {
      const state = new CatalogReachability();
      state.failed(
         Object.assign(new Error("duplicate key"), { code: "23505" }),
      );
      expect(state.reachable).toBe(true);
   });
});

describe("the store metrics", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
   });

   it("on publisher.db: backend duckdb, always reachable, its outage series at 0", async () => {
      recordStoreBackend("duckdb");
      expect(
         await harness.collectGaugePoints("publisher_store_backend"),
      ).toEqual([{ attributes: { backend: "duckdb" }, value: 1 }]);
      expect(
         await harness.collectGaugePoints("publisher_store_reachable"),
      ).toEqual([{ attributes: { backend: "duckdb" }, value: 1 }]);
      expect(
         await harness.collectAttributes("publisher_store_unreachable_total"),
      ).toEqual([{ backend: "duckdb" }]);
   });

   it("on Postgres: backend postgres, reachable following the database, an outage counted once", async () => {
      const spies = [
         spyOn(logger, "warn").mockImplementation(() => logger),
         spyOn(logger, "info").mockImplementation(() => logger),
      ];
      try {
         const state = new CatalogReachability();
         recordStoreBackend("postgres", () => state.reachable);
         const down = Object.assign(new Error("connect ECONNREFUSED"), {
            code: "ECONNREFUSED",
         });
         state.failed(down);
         state.failed(down);
         expect(
            await harness.collectGaugePoints("publisher_store_reachable"),
         ).toEqual([{ attributes: { backend: "postgres" }, value: 0 }]);
         expect(
            await harness.collectCounter("publisher_store_unreachable_total", {
               backend: "postgres",
            }),
         ).toBe(1);
         state.succeeded();
         expect(
            await harness.collectGaugePoints("publisher_store_reachable"),
         ).toEqual([{ attributes: { backend: "postgres" }, value: 1 }]);
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   });
});

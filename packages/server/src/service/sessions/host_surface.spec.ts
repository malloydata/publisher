// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a host reads of the session broker (docs/database-sessions.md §10):
 * the 503's `pool` (`class` and `catalogConnection` beside `lane`), the
 * per-connection `/status.connections[].sessions`, and the metric labels
 * `class` and `catalog`.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   ConnectionPoolExhaustedError,
   internalErrorToHttpError,
} from "../../errors";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { type BrokerLimits, SessionBroker, type SessionDriver } from "./broker";
import { sessionBroker } from "./instance";
import { observeDatabaseSessions } from "./metrics";
import { withSessionScope } from "./scope";

const driver: SessionDriver<object> = {
   open: async () => ({}),
   reset: async () => undefined,
   lend: async () => undefined,
   cancel: async () => undefined,
   close: () => undefined,
   broken: () => false,
   isRefusal: () => false,
};

const limits = (): BrokerLimits => ({
   queryPoolSize: 1,
   buildPoolSize: 1,
   total: 64,
   waitMs: 30,
   queueMax: 10,
   idleMs: 10_000,
   maxLifetimeMs: 0,
   loginsPerSecond: 1_000,
   loginBurst: 1_000,
   breaker: true,
});

function pair(broker: SessionBroker, name = "pg") {
   return {
      user: broker.register<object>({
         groupKey: "g",
         connectionName: name,
         environment: "e",
         reuse: true,
         driver,
      }),
      catalog: broker.register<object>({
         groupKey: "g",
         connectionName: name,
         environment: "e",
         role: "catalog",
         reuse: true,
         driver,
      }),
   };
}

describe("the 503's pool", () => {
   it("names the class, and the catalog connection for a catalog read, beside the lane", async () => {
      const broker = new SessionBroker(limits);
      const { user, catalog } = pair(broker);
      const heldRead = await catalog.acquire("metadata", "schema");
      const read = (await catalog
         .acquire("metadata", "schema")
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(read.pool).toEqual({
         connection: "pg",
         lane: "metadata",
         class: "query",
         catalogConnection: true,
         cap: 1,
         inUse: 1,
         // Itself, as it was answered.
         waiting: 1,
         waitedMs: expect.any(Number),
         cause: "cap",
      });
      const heldBuild = await withSessionScope({ lane: "build" }, () =>
         user.acquire("build", "b"),
      );
      const build = (await withSessionScope({ lane: "build" }, () =>
         user.acquire("build", "b"),
      ).catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(build.pool).toMatchObject({ lane: "build", class: "build" });
      expect(build.pool).not.toHaveProperty("catalogConnection");
      // As the HTTP body carries it.
      const answer = internalErrorToHttpError(read, { log: false });
      expect(answer.json.pool).toMatchObject({
         class: "query",
         catalogConnection: true,
         lane: "metadata",
      });
      heldRead.release();
      heldBuild.release();
      await user.close();
      await catalog.close();
   });
});

describe("/status.connections", () => {
   it("lists two connections to one database apart, each with its catalog connection", async () => {
      const pg = { host: "127.0.0.1", port: 1, databaseName: "shared_db" };
      const config = buildEnvironmentMalloyConfig(
         [
            { name: "pg_one", type: "postgres", postgresConnection: pg },
            { name: "pg_two", type: "postgres", postgresConnection: pg },
         ],
         "/tmp",
         false,
         { environmentName: "env_status" },
      );
      try {
         await new Promise((r) => setTimeout(r, 20));
         const entries = sessionBroker()
            .connectionStatus()
            .filter((c) => c.environment === "env_status");
         expect(entries.map((c) => c.connection)).toEqual(["pg_one", "pg_two"]);
         for (const entry of entries) {
            expect(entry.sessions).toMatchObject({
               query: { size: 4, open: 0 },
               build: { size: 2 },
               breaker: "closed",
               catalog: { query: { size: 4 }, breaker: "closed" },
            });
         }
         // The window's per-connection databases list, one entry each too.
         expect(
            sessionBroker()
               .status()
               .filter((d) => d.connections[0]?.environment === "env_status")
               .map((d) => d.connections),
         ).toEqual([
            [{ environment: "env_status", connection: "pg_one" }],
            [{ environment: "env_status", connection: "pg_two" }],
         ]);
      } finally {
         await config.releaseConnections();
      }
   });
});

describe("the metric labels", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
   });

   it("label each pool by connection, class and catalog, the lane kept beside them", async () => {
      const broker = new SessionBroker(limits);
      const { user, catalog } = pair(broker, "pg_labels");
      const held = await catalog.acquire("metadata", "schema");
      await catalog.acquire("metadata", "schema").catch(() => undefined);
      expect(
         await harness.collectCounter("publisher_db_sessions_exhausted_total", {
            connection: "pg_labels",
            class: "query",
            catalog: "true",
            lane: "metadata",
            cause: "cap",
         }),
      ).toBe(1);
      observeDatabaseSessions(() => broker.gauges());
      const points = await harness.collectGaugePoints(
         "publisher_db_sessions_in_use",
      );
      const ours = points
         .filter((p) => p.attributes.connection === "pg_labels")
         .map((p) => ({ ...p.attributes, value: p.value }));
      expect(ours).toEqual(
         expect.arrayContaining([
            {
               connection: "pg_labels",
               class: "query",
               catalog: "false",
               lane: "query",
               value: 0,
            },
            {
               connection: "pg_labels",
               class: "build",
               catalog: "false",
               lane: "build",
               value: 0,
            },
            {
               connection: "pg_labels",
               class: "query",
               catalog: "true",
               lane: "metadata",
               value: 1,
            },
         ]),
      );
      expect(ours).toHaveLength(3);
      held.release();
      await user.close();
      await catalog.close();
   });
});

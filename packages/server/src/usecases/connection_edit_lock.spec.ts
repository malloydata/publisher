// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Connection edits read the stored row, and check for a duplicate, under the
 * environment's connection lock. An update used to read the row before
 * taking it, so two concurrent updates each merged their change into the row
 * as it was, and the second write dropped the first's change; two concurrent
 * adds of one name both passed the duplicate check.
 */
import { describe, expect, it } from "bun:test";
import { Mutex } from "async-mutex";
import { components } from "../api";
import { ConnectionService } from "./connections";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";

type ApiConnection = components["schemas"]["Connection"];

const slow = () => new Promise((resolve) => setTimeout(resolve, 20));

function harness(initial: ApiConnection | null) {
   let stored = initial;
   let live: ApiConnection[] = initial ? [initial] : [];
   const lock = new Mutex();
   const environment = {
      metadata: { location: "/env" },
      listApiConnections: () => live,
      listStorageDestinations: () => [],
      updateConnections: (
         _config: unknown,
         apiConnections: ApiConnection[] | undefined,
      ) => {
         live = apiConnections ?? live;
      },
      runConnectionUpdateExclusive: <T>(fn: () => Promise<T>) =>
         lock.runExclusive(fn),
      syncs: () => [],
      landSyncs: async () => {},
   };
   const adds: ApiConnection[] = [];
   const repository = {
      getEnvironmentByName: async () => ({ id: "env-1", name: "env" }),
      getConnectionByName: async () =>
         stored ? { id: "conn-1", name: stored.name, config: stored } : null,
      updateConnection: async (
         _id: string,
         update: { config: ApiConnection },
      ) => {
         await slow();
         stored = update.config;
      },
      createConnection: async (row: { config: ApiConnection }) => {
         await slow();
         adds.push(row.config);
         stored = row.config;
      },
   };
   const store = {
      finishedInitialization: Promise.resolve(),
      publisherConfigIsFrozen: false,
      getEnvironment: async () => environment,
      storageManager: {
         getRepository: () => repository,
         getCatalogDriver: () => ({ isUniqueViolation: () => false }),
      },
   };
   return {
      service: new ConnectionService(fakeOf<ConnectionAdmin>(store as never)),
      stored: () => stored,
      adds,
   };
}

const postgres: ApiConnection = {
   name: "warehouse",
   type: "postgres",
   postgresConnection: {
      host: "localhost",
      port: 5432,
      databaseName: "db",
      userName: "user",
      password: "pass",
   },
};

describe("concurrent connection edits", () => {
   it("keeps both of two concurrent updates' changes", async () => {
      const { service, stored } = harness(postgres);
      await Promise.all([
         service.updateConnection("env", "warehouse", { sessionLimit: 3 }),
         service.updateConnection("env", "warehouse", {
            buildStatementTimeoutMs: 60_000,
         }),
      ]);
      expect(stored()?.sessionLimit).toBe(3);
      expect(stored()?.buildStatementTimeoutMs).toBe(60_000);
   });

   it("stores one of two concurrent adds of one name, and refuses the other as a later add is refused", async () => {
      const { service, adds } = harness(null);
      const outcomes = await Promise.allSettled([
         service.addConnection("env", "warehouse", postgres),
         service.addConnection("env", "warehouse", postgres),
      ]);
      expect(adds).toHaveLength(1);
      const refused = outcomes.filter((o) => o.status === "rejected");
      expect(refused).toHaveLength(1);
      expect(String((refused[0] as PromiseRejectedResult).reason)).toContain(
         "already exists",
      );
   });
});

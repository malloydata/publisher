// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// An environment write that adds syncs logs their names once, whether the
// write is a create (the plan stored here) or an update (stored with the
// environment change); one that adds none, such as a boot's load, logs
// nothing. Never a sync's settings or secrets.
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { parseSyncs, SyncPlan } from "../syncs/sync_service";
import { EnvironmentStore } from "./environment_store";

const SECRET = "s3cret-sync-password";

const restores: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const r of restores.splice(0)) r.mockRestore();
});

/** A plan whose decide ran over an environment with no syncs: it adds `orders_sync`. */
function addingPlan(): SyncPlan {
   const plan = new SyncPlan(
      parseSyncs([
         {
            name: "orders_sync",
            package: "pkg",
            source: "builtin:sql_database",
            secrets: { password: SECRET },
         },
      ]),
   );
   plan.decide([]);
   return plan;
}

const environment = {
   getEnvironmentName: () => "env",
   syncs: () => [],
   landSyncs: async () => {},
};

async function settle(
   plan: SyncPlan | undefined,
   options: { read: boolean; land: boolean; write?: boolean },
   applied: string[] = [],
) {
   const store = {
      syncs: { apply: async () => applied },
   };
   const settleSyncs = (
      EnvironmentStore.prototype as unknown as {
         settleSyncs: (...args: unknown[]) => Promise<void>;
      }
   ).settleSyncs;
   await settleSyncs.call(store, environment, plan, options);
}

function storedLines(info: ReturnType<typeof spyOn>) {
   return (info.mock.calls as unknown as [string, unknown][]).filter(
      ([message]) => message === "Syncs stored",
   );
}

describe("settleSyncs' log", () => {
   it("logs the names an update added", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      restores.push(info);
      await settle(addingPlan(), { read: false, land: false });
      expect(storedLines(info)).toEqual([
         ["Syncs stored", { environmentName: "env", added: ["orders_sync"] }],
      ]);
      expect(JSON.stringify(info.mock.calls)).not.toContain(SECRET);
   });

   it("logs the names a create stored", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      restores.push(info);
      await settle(addingPlan(), { read: false, land: false, write: true }, [
         "orders_sync",
      ]);
      expect(storedLines(info)).toEqual([
         ["Syncs stored", { environmentName: "env", added: ["orders_sync"] }],
      ]);
   });

   it("logs nothing when nothing was added", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      restores.push(info);
      await settle(new SyncPlan([]), {
         read: false,
         land: false,
         write: true,
      });
      await settle(undefined, { read: false, land: true });
      expect(storedLines(info)).toEqual([]);
   });
});

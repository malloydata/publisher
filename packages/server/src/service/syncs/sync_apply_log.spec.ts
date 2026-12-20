// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Storing an environment's syncs logs which were added, by name only: a
// sync's settings and secrets never reach the log.
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { SyncService } from "./sync_service";

const SECRET = "s3cret-sync-password";

const restores: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const r of restores.splice(0)) r.mockRestore();
});

function service(): SyncService {
   const repository = {
      getEnvironmentByName: async () => ({ id: "env-1" }),
      listSyncs: async () => [],
      updateSyncs: async (
         _environment: string,
         decide: (current: never[]) => unknown[],
      ) => decide([]),
   } as unknown as ResourceRepository;
   return new SyncService(() => repository);
}

describe("SyncService.apply", () => {
   it("logs the names it added, and nothing of their settings or secrets", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      restores.push(info);
      const svc = service();
      const plan = await svc.plan("env", [
         {
            name: "orders_sync",
            package: "pkg",
            source: "builtin:sql_database",
            secrets: { password: SECRET },
         },
      ]);
      expect(await svc.apply("env", plan)).toEqual(["orders_sync"]);
      const lines = (
         info.mock.calls as unknown as [string, Record<string, unknown>][]
      ).filter(([message]) => message === "Syncs stored");
      expect(lines).toEqual([
         ["Syncs stored", { environmentName: "env", added: ["orders_sync"] }],
      ]);
      expect(JSON.stringify(info.mock.calls)).not.toContain(SECRET);
   });
});

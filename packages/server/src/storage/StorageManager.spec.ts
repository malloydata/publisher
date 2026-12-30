// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { randomUUID } from "node:crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../logger";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../test_helpers/metrics_harness";
import { installSettings } from "../test_helpers/settings_env";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";
import { MaterializationRepository } from "./duckdb/MaterializationRepository";
import { createRunLeasePolicy } from "./duckdb/run_lease";
import {
   StorageManager,
   SWEPT_HELD_FULL_CODE,
   SWEPT_HELD_MAX,
} from "./StorageManager";

/**
 * The startup sweep of interrupted materialization runs is housekeeping: when
 * it throws, the server must still start, with a usable store.
 */
describe("StorageManager.initialize when the interrupted-run sweep throws", () => {
   let dir: string;
   let manager: StorageManager | undefined;
   let harness: MetricsHarness;
   const restores: Array<() => void> = [];

   beforeEach(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "storage-manager-"));
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });

   afterEach(async () => {
      for (const restore of restores.splice(0)) restore();
      await manager?.close();
      manager = undefined;
      await harness.shutdown();
      resetInstrumentsForTesting();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("still initializes, logs the error and counts it", async () => {
      const sweep = spyOn(
         MaterializationRepository.prototype,
         "failInterrupted",
      ).mockImplementation(() =>
         Promise.reject(new Error("unparseable metadata row")),
      );
      restores.push(() => sweep.mockRestore());
      const error = spyOn(logger, "error");
      restores.push(() => error.mockRestore());

      manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: path.join(dir, "publisher.db") },
      });
      await manager.initialize();

      expect(sweep).toHaveBeenCalledTimes(1);
      expect(manager.isInitialized()).toBe(true);
      // The store works.
      const repository = manager.getRepository();
      await repository.createEnvironment({
         name: "env",
         path: "/tmp/env",
         description: undefined,
         metadata: undefined,
      } as never);
      expect(
         (await repository.listEnvironments()).map((env) => env.name),
      ).toEqual(["env"]);

      const logged = (error.mock.calls as unknown[][]).find(([message]) =>
         String(message).includes("materialization runs a restart interrupted"),
      );
      expect(logged).toBeDefined();
      // Its code, never its text, which can quote a stored row.
      expect(logged?.[1]).toEqual({ code: expect.any(String) });
      expect(JSON.stringify(logged?.[1])).not.toContain(
         "unparseable metadata row",
      );
      expect(
         await harness.collectCounter(
            "publisher_interrupted_run_sweep_failures_total",
         ),
      ).toBe(1);
   });

   it("closes the database it opened when the schema cannot be initialized", async () => {
      // The first migration's transaction fails, as a broken store's would.
      // On the prototype that owns it: a spy restored on
      // DuckDBConnection.prototype leaves an own property that
      // duckdb_hard_close.spec's member audit reads as a new member.
      let owner: object = DuckDBConnection.prototype;
      while (!Object.hasOwn(owner, "transaction"))
         owner = Object.getPrototypeOf(owner) as object;
      const schema = spyOn(
         owner as typeof DuckDBConnection.prototype,
         "transaction",
      ).mockImplementation(() => Promise.reject(new Error("schema broken")));
      restores.push(() => schema.mockRestore());
      const close = spyOn(DuckDBConnection.prototype, "close");
      restores.push(() => close.mockRestore());

      manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: path.join(dir, "publisher.db") },
      });
      await expect(manager.initialize()).rejects.toThrow("schema broken");
      expect(manager.isInitialized()).toBe(false);
      expect(close).toHaveBeenCalledTimes(1);
   });
});

/**
 * `--init` resets the store to the config. Its one info line has to say that
 * a change made through the API is discarded, because it is.
 */
describe("StorageManager.initialize with reinit", () => {
   let dir: string;
   const restores: Array<() => void> = [];

   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "storage-manager-init-"));
   });

   afterEach(() => {
      for (const restore of restores.splice(0)) restore();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("discards an environment made through the API, and its info line says so", async () => {
      const config = {
         type: "duckdb" as const,
         duckdb: { path: path.join(dir, "publisher.db") },
      };
      const first = new StorageManager(config);
      await first.initialize();
      await first.getRepository().createEnvironment({
         name: "made-through-the-api",
         path: "/tmp/env",
         description: undefined,
         metadata: undefined,
      } as never);
      await first.close();

      const info = spyOn(logger, "info");
      restores.push(() => info.mockRestore());
      const second = new StorageManager(config);
      await second.initialize(true);
      try {
         expect(await second.getRepository().listEnvironments()).toEqual([]);
         const lines = (info.mock.calls as unknown[][]).map(([message]) =>
            String(message),
         );
         expect(lines).toContain(
            "--init: resetting stored state to the config. Environments, connections, storage destinations, packages and the theme are reloaded from it, so changes made through the API and not in the config are discarded. The package copies and materialization build records are deleted. The search index is kept for the packages the config lists.",
         );
      } finally {
         await second.close();
      }
   });
});

/**
 * Simulated materialization makes no materialization write, so the boot
 * sweep leaves an earlier server's unsettled run as it was.
 */
describe("StorageManager.initialize under simulated materialization", () => {
   let dir: string;
   let restore: (() => void) | undefined;

   beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "storage-manager-sim-"));
   });

   afterEach(() => {
      restore?.();
      restore = undefined;
      fs.rmSync(dir, { recursive: true, force: true });
   });

   async function boot(env: Record<string, string>): Promise<StorageManager> {
      restore?.();
      restore = installSettings({ env }).restore;
      // Each boot is its own, as a restart is.
      const manager = new StorageManager(
         { type: "duckdb", duckdb: { path: path.join(dir, "publisher.db") } },
         { policy: createRunLeasePolicy({ bootId: randomUUID() }) },
      );
      await manager.initialize();
      return manager;
   }

   it("leaves an interrupted run unsettled, which a boot without it settles", async () => {
      let manager = await boot({});
      const environment = await manager.getRepository().createEnvironment({
         name: "env",
         path: "/tmp/env",
      } as never);
      const run = await manager
         .getRepository()
         .createMaterialization(environment.id, "pkg", "PENDING", {
            mode: "auto",
         });
      await manager.close();

      manager = await boot({ PUBLISHER_MATERIALIZE_SIMULATE: "true" });
      expect(
         (await manager.getRepository().getMaterializationById(run.id))?.status,
      ).toBe("PENDING");
      await manager.close();

      manager = await boot({});
      expect(
         (await manager.getRepository().getMaterializationById(run.id))?.status,
      ).toBe("FAILED");
      await manager.close();
   });
});

describe("the swept runs held for a run layer not yet listening", () => {
   it("logs once, by code, when it starts dropping runs past the cap", () => {
      const manager = new StorageManager({
         type: "duckdb",
         duckdb: { path: ":memory:" },
      });
      const deliver = (n: number) =>
         (
            manager as unknown as {
               deliverSwept(runs: readonly { id: string }[]): void;
            }
         ).deliverSwept(
            Array.from({ length: n }, (_, i) => ({ id: `run-${i}` })),
         );
      const warn = spyOn(logger, "warn");
      try {
         deliver(SWEPT_HELD_MAX);
         expect(warn).not.toHaveBeenCalled();
         deliver(2);
         deliver(2);
         expect(warn.mock.calls.map((c) => (c as unknown[])[1])).toEqual([
            { code: SWEPT_HELD_FULL_CODE },
         ]);
      } finally {
         warn.mockRestore();
      }
      const heard: string[] = [];
      manager.onRunsSwept((runs) => heard.push(...runs.map((r) => r.id)));
      expect(heard).toHaveLength(SWEPT_HELD_MAX);
   });
});

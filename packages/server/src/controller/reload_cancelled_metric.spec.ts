// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reload its client went away from is counted on
 * `publisher_package_reloads_total` as `cancelled`, not `failed`; one that
 * fails for its own reason, a deadline included, is `failed`.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { PackageLoadTimeoutError } from "../errors";
import { Environment } from "../service/environment";
import { Package } from "../service/package";
import {
   packageLoadSignal,
   withPackageLoadDeadline,
} from "../service/package_load_deadline";
import { resetInstrumentsForTesting } from "../telemetry";
import { installSettings } from "../test_helpers/settings_env";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../test_helpers/metrics_harness";
import { writePackageFiles } from "../test_helpers/temp_package";
import { PackageController } from "./package.controller";

describe("the reload metric", () => {
   let harness: MetricsHarness;
   let rootDir: string;
   let env: Environment;
   let controller: PackageController;

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "reload-metric-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": `source: ones is duckdb.sql("SELECT 1 as x")\n` },
         { manifest: { name: "pkg" } },
      );
      await env.addPackage("pkg");
      controller = new PackageController(
         {
            getEnvironment: async () => env,
            // A publish that was not cancelled gets as far as recording it.
            addPackageToDatabase: async () => undefined,
         } as unknown as ConstructorParameters<typeof PackageController>[0],
         {} as ConstructorParameters<typeof PackageController>[1],
      );
   });

   afterEach(async () => {
      await harness.shutdown();
      resetInstrumentsForTesting();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const count = (outcome: string) =>
      harness.collectCounter("publisher_package_reloads_total", {
         trigger: "rest",
         outcome,
      });

   it("counts a reload whose client disconnected as cancelled", async () => {
      const disconnect = new AbortController();
      const proto = Package.prototype as unknown as {
         discoverReports: (...args: unknown[]) => Promise<unknown>;
      };
      const original = proto.discoverReports;
      // The client goes once the reload is under way.
      const spy = spyOn(proto, "discoverReports").mockImplementation(
         async function (this: unknown, ...args: unknown[]) {
            if (packageLoadSignal()) {
               disconnect.abort(new Error("client disconnected"));
            }
            return original.apply(this, args);
         },
      );
      try {
         await withPackageLoadDeadline(
            "pkg",
            () => controller.reloadPackage("testEnv", "pkg", "rest"),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).catch(() => undefined);
      } finally {
         spy.mockRestore();
      }
      expect(await count("cancelled")).toBe(1);
      expect(await count("failed")).toBe(0);
   }, 30_000);

   it("counts a reload whose deadline passed after its work as failed, not a success", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      });
      // The reload's own work finishes, committing nothing (a published
      // version is answered as it is), after the request's deadline.
      const work = spyOn(
         controller as unknown as {
            reloadPackageFrom: (...args: unknown[]) => Promise<unknown>;
         },
         "reloadPackageFrom",
      ).mockImplementation(async () => {
         await new Promise((r) => setTimeout(r, 300));
         return { mode: "unchanged" };
      });
      let failure: unknown;
      try {
         failure = await withPackageLoadDeadline(
            "pkg",
            () => controller.reloadPackage("testEnv", "pkg", "rest"),
            { startedAt: performance.now() },
         ).then(
            () => undefined,
            (error: unknown) => error,
         );
      } finally {
         work.mockRestore();
         restore();
      }
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(await count("success")).toBe(0);
      expect(await count("failed")).toBe(1);
   }, 30_000);

   it("records no add failure for a first publish its client left", async () => {
      writePackageFiles(
         path.join(rootDir, "env", "fresh"),
         { "model.malloy": `source: ones is duckdb.sql("SELECT 1 as x")\n` },
         { manifest: { name: "fresh" } },
      );
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const proto = Package.prototype as unknown as {
         discoverReports: (...args: unknown[]) => Promise<unknown>;
      };
      const original = proto.discoverReports;
      const spy = spyOn(proto, "discoverReports").mockImplementation(
         async function (this: unknown, ...args: unknown[]) {
            if (packageLoadSignal()) disconnect.abort(gone);
            return original.apply(this, args);
         },
      );
      let failure: unknown;
      try {
         failure = await withPackageLoadDeadline(
            "fresh",
            () =>
               controller.addPackage("testEnv", {
                  name: "fresh",
               } as Parameters<PackageController["addPackage"]>[1]),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).then(
            () => undefined,
            (error: unknown) => error,
         );
      } finally {
         spy.mockRestore();
      }
      // The cancel itself, not a failure that would pass for one.
      expect(disconnect.signal.aborted).toBe(true);
      expect(failure).toBe(gone);
      // Strict readiness reads this: a client leaving must not fail it.
      expect(env.getFailedPackages().has("fresh")).toBe(false);
   }, 30_000);
});

describe("a reload of a package not loaded yet", () => {
   let rootDir: string;
   let env: Environment;
   let controller: PackageController;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "reload-cold-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      // On disk, not loaded: the reload's lookup loads it first.
      writePackageFiles(
         path.join(envPath, "cold"),
         { "model.malloy": `source: ones is duckdb.sql("SELECT 1 as x")\n` },
         { manifest: { name: "cold" } },
      );
      controller = new PackageController(
         {
            getEnvironment: async () => env,
         } as unknown as ConstructorParameters<typeof PackageController>[0],
         {} as ConstructorParameters<typeof PackageController>[1],
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("keeps the request's disconnect over the reload after the first load", async () => {
      expect(env.peekPackage("cold")).toBeUndefined();
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const proto = Package.prototype as unknown as {
         discoverReports: (...args: unknown[]) => Promise<unknown>;
      };
      const original = proto.discoverReports;
      let calls = 0;
      // The client goes during the reload proper, after the first load.
      const spy = spyOn(proto, "discoverReports").mockImplementation(
         async function (this: unknown, ...args: unknown[]) {
            calls += 1;
            if (calls === 2) disconnect.abort(gone);
            return original.apply(this, args);
         },
      );
      let outcome: unknown;
      try {
         outcome = await withPackageLoadDeadline(
            "cold",
            () => controller.reloadPackage("testEnv", "cold", "rest"),
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).then(
            () => "reloaded",
            (error: unknown) => error,
         );
      } finally {
         spy.mockRestore();
      }
      expect(calls).toBe(2);
      expect(outcome).toBe(gone);
   }, 30_000);
});

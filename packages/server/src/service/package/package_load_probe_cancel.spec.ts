// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Work a cancelled load abandons is not started: a data-file probe makes no
 * sandbox, and the pool stops waiting for a package's extract preparation.
 */
import { describe, expect, it, spyOn } from "bun:test";
import { PackageLoadTimeoutError } from "../../errors";
import { PackageLoadPool } from "./load/package_load_pool";
import { installSettings } from "../../test_helpers/settings_env";
import * as extractBinding from "../extracts/extract_binding";
import { Package } from "./package";
import { withPackageLoadDeadline } from "../sessions/package_load_deadline";

describe("a cancelled load's probes", () => {
   it("make no sandbox once the load stopped waiting", async () => {
      let lookups = 0;
      const probe = (
         Package as unknown as {
            probeDatabases(
               packagePath: string,
               databasePaths: string[],
               malloyConfig: unknown,
               signal?: AbortSignal,
            ): Promise<unknown[]>;
         }
      ).probeDatabases.bind(Package);
      const cancelled = new AbortController();
      cancelled.abort(new Error("client disconnected"));
      const probed = await probe(
         "/nowhere",
         ["data.csv"],
         {
            connections: {
               lookupConnection: async () => {
                  lookups += 1;
                  throw new Error("a sandbox was made");
               },
            },
         },
         cancelled.signal,
      );
      expect(probed).toEqual([]);
      expect(lookups).toBe(0);
   });
});

describe("a load whose extract preparation does not finish", () => {
   it("stops waiting for it at the load's deadline", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "200" },
      });
      // A binder whose scan (a build manifest read) never answers.
      const binder = spyOn(extractBinding, "extractBinderOf").mockReturnValue({
         scan: () => new Promise(() => {}),
      } as unknown as ReturnType<typeof extractBinding.extractBinderOf>);
      const pool = new PackageLoadPool(1, undefined, { jobTimeoutMs: 600_000 });
      try {
         const failure = await withPackageLoadDeadline(
            "pkg",
            () =>
               pool.loadPackage({
                  packagePath: "/nowhere",
                  packageName: "pkg",
                  environmentName: "env",
                  malloyConfig: {} as never,
                  defaultConnectionName: "duckdb",
               }),
            { startedAt: performance.now() },
         ).catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      } finally {
         binder.mockRestore();
         await pool.shutdown();
         restore();
      }
   }, 10_000);
});

// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two quick connection edits: a plan derived before both is re-derived for
 * every connection they changed, not only the latest edit's.
 */

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../logger";
import { Environment } from "./environment";
import { PackageLoadTracker } from "./package_lifecycle";
import { packageKeyOf, type PackageKey } from "./registry_keys";

/** A loaded copy whose plan builds on `connections`. */
function fakePackage(connections: string[]) {
   const stale: string[][] = [];
   const pkg = {
      getPackageName: () => "pkg",
      getVersionId: () => undefined,
      markBuildPlanStale: (changed: Iterable<string>) =>
         stale.push([...changed]),
      refreshBuildPlan: async () => false,
      materialization: () => ({
         plan: {
            connectionNames: () => connections,
            lastRefreshFailedTransiently: () => false,
         },
      }),
   };
   return { pkg, stale };
}

/** An Environment's plan-refresh state, with nothing loaded. */
function environment(): Record<string, unknown> & {
   refreshBuildPlans(changed: ReadonlySet<string>): void;
   pumpPlanRefreshes(): void;
   trackPackageLoad<T>(name: string, fn: () => Promise<T>): Promise<T>;
} {
   const host = Object.create(Environment.prototype);
   Object.assign(host, {
      environmentName: "env",
      connectionGeneration: 0,
      connectionChanges: [],
      packages: new Map(),
      versionService: undefined,
      planRefreshesClosed: false,
      planRefreshQueue: new Map(),
      planRefreshRetrying: new Set(),
      planRefreshBackoff: new Map(),
      planRefreshesRunning: 0,
      loadsInFlight: new PackageLoadTracker(),
      settleStatusSnapshot: () => undefined,
   });
   return host;
}

afterEach(() => {
   (logger.warn as unknown as { mockRestore?: () => void }).mockRestore?.();
});

describe("a build plan after two quick connection edits", () => {
   it("a load both edits overtook re-derives its plan for the first edit's connection", async () => {
      const env = environment();
      const { pkg, stale } = fakePackage(["a"]);
      let finish!: () => void;
      const load = env.trackPackageLoad(
         "pkg",
         () => new Promise<void>((resolve) => (finish = resolve)),
      );
      // The load derived its plan before these edits: a, then b.
      env.refreshBuildPlans(new Set(["a"]));
      env.refreshBuildPlans(new Set(["b"]));
      (env.packages as Map<PackageKey, unknown>).set(packageKeyOf("pkg"), pkg);
      // Hold the refresh it queues, so the queue can be read.
      env.planRefreshesRunning = Number.MAX_SAFE_INTEGER;
      finish();
      await load;

      expect(stale).toEqual([["a", "b"]]);
      expect([
         ...(env.planRefreshQueue as Map<unknown, Set<string>>).keys(),
      ]).toEqual([pkg]);
   });

   it("a refresh an earlier edit queued and a later one pumps names the earlier edit's connection", async () => {
      const env = environment();
      const { pkg } = fakePackage(["a", "b"]);
      (env.packages as Map<PackageKey, unknown>).set(packageKeyOf("pkg"), pkg);
      const warn = spyOn(logger, "warn");
      // Queued by the edit of a, still waiting when b is edited.
      env.planRefreshesRunning = Number.MAX_SAFE_INTEGER;
      env.refreshBuildPlans(new Set(["a"]));
      env.refreshBuildPlans(new Set(["b"]));
      env.planRefreshesRunning = 0;
      env.pumpPlanRefreshes();
      for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r));

      const calls = warn.mock.calls as unknown as [
         string,
         { changedConnections?: string[] }?,
      ][];
      const logged = calls.find(([message]) =>
         message.startsWith("Build plan could not be re-derived"),
      );
      expect(logged?.[1]?.changedConnections).toEqual(["a", "b"]);
   });
});
